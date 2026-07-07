# Task: T2+T3 — Set Workload + Partition/Pause Nemesis

你是 CSE 项目的 Go 开发者。需要同时实现两个功能：Set workload 和 Partition/Pause nemesis。

## Part A: Set Workload

### 新建 `tests/chaos/workload_set.go`

实现 Set workload（设计文档 L3-W3）：并发 worker 各自写入唯一 key，最终验证所有已确认写入可读。

#### SetWorkload struct

```go
type SetWorkload struct {
    pdAddr  string
    written sync.Map  // 已确认写入的 key → value
}
```

#### Workload 接口实现

- `Name() string` 返回 `"set"`
- `Run(ctx context.Context, cluster *Cluster, concurrency int, reporter CheckReporter) error`

Run 逻辑：
1. 打开 DB：`sql.Open("mysql", "root@tcp(127.0.0.1:4000)/test")`（参考 CounterWorkload）
2. 建表：`CREATE TABLE IF NOT EXISTS chaos_set (k INT PRIMARY KEY, v INT)`
3. 启动 `concurrency` 个 worker goroutine
4. 每个 worker 循环：
   - 检查 ctx.Done()
   - 用原子计数器生成唯一 key：`key := atomic.AddInt64(&counter, 1)`
   - `INSERT INTO chaos_set (k, v) VALUES (?, ?)` (value = key)
   - 成功后 `written.Store(key, key)`
   - 统计 ops
5. context 取消后等待所有 worker 结束
6. 验证：查询 `SELECT k FROM chaos_set`，对照 sync.Map，记录缺失 key 数
7. `reporter.RecordCheck("set_final", missingCount == 0, ...)`

### Part B: PauseNemesis + PartitionNemesis

#### 修改 `tests/chaos/nemesis.go`

**PauseNemesis:**
```go
type PauseNemesis struct {
    Target KillTarget
}
```
- `Name()` 返回 `"pause"`
- `Inject(cluster *Cluster) error`:
  1. 用 `selectTargetStore(cluster, n.Target)` 选目标 store
  2. `syscall.Kill(pid, syscall.SIGSTOP)` 暂停
  3. sleep 10-30s (random)
  4. `syscall.Kill(pid, syscall.SIGCONT)` 恢复
  5. 等 store Up + region consistency

**PartitionNemesis:**
```go
type PartitionNemesis struct {
    Target KillTarget
}
```
- `Name()` 返回 `"partition"`
- `Inject(cluster *Cluster) error`:
  1. 选目标 store
  2. 从 Address 解析端口
  3. `iptables -A INPUT -p tcp --dport <port> -j DROP`
  4. `iptables -A OUTPUT -p tcp --sport <port> -j DROP`
  5. sleep 10-30s (random)
  6. defer 移除规则：`iptables -D INPUT ...` + `iptables -D OUTPUT ...`
  7. 等 store Up + region consistency
  8. **权限降级**：iptables 失败时 stderr warning + return nil

**重构：提取选目标逻辑**
KillNemesis 中的选目标逻辑提取为：
```go
func selectTargetStore(cluster *Cluster, target KillTarget) (uint64, error)
```
包含：GetStoreInfo → findLeaderStore → 按 target 过滤 → 随机选一个。

### Part C: main.go 集成

在 main.go 的**所有** workload switch 中添加 `"set"` case：
```go
case "set":
    workloads = append(workloads, &SetWorkload{pdAddr: cluster.PDAddr})
```

在 main.go 的**所有** nemesis switch 中添加 `"partition"` 和 `"pause"` case：
```go
case "pause":
    nemeses = append(nemeses, &PauseNemesis{Target: target})
case "partition":
    nemeses = append(nemeses, &PartitionNemesis{Target: target})
```

**重要**：main.go 中有两处 workload 解析和两处 nemesis 解析（runWorkloads 函数和 runManaged 函数），全部都要添加。

## 参考文件

先读以下文件了解现有代码：
- `tests/chaos/workload.go` — Workload 接口 + CounterWorkload（参考实现模式）
- `tests/chaos/workload_bank.go` — 更复杂的 workload（参考验证逻辑）
- `tests/chaos/nemesis.go` — KillNemesis（参考选目标 + inject 逻辑）
- `tests/chaos/cluster.go` — StoreInfo 结构、WaitForStoreUp 等方法
- `tests/chaos/main.go` — workload/nemesis 解析位置

## 约束

- gofmt -s -w 必须通过
- 只用标准库 + go-sql-driver/mysql
- 不修改 KillNemesis 的行为
- iptables 规则必须用 defer cleanup
- PartitionNemesis 的 iptables 失败不 crash

## 完成后验证

```bash
cd /home/genius/project/cloud-storage-engine/tests/chaos
go build -o /dev/null .
gofmt -s -w *.go
go vet ./...
```

完成后输出 DONE。