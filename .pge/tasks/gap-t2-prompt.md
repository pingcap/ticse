# Task: T2 — Set Workload

你是 CSE 项目的 Go 开发者。需要为混沌测试框架添加 Set workload。

## 现有代码

`tests/chaos/workload.go` 定义了 Workload 接口和 CounterWorkload。
`tests/chaos/workload_bank.go` 实现了 BankWorkload。
`tests/chaos/main.go` 中解析 workload 名称创建实例。

## 目标

新建 `tests/chaos/workload_set.go`，实现 Set workload（设计文档 L3-W3）：
- 并发 worker 各自写入唯一 key
- 最终验证所有已确认写入可读、无丢失

## 具体要求

### 1. SetWorkload struct

```go
type SetWorkload struct {
    pdAddr  string
    written sync.Map  // 记录已确认写入的 key(int) → value(int)
}
```

### 2. 实现 Workload 接口

- `Name() string` 返回 `"set"`
- `Run(ctx context.Context, cluster *Cluster, concurrency int, reporter CheckReporter) error`

### 3. Run 方法逻辑

1. 打开 DB 连接：`sql.Open("mysql", "root@tcp(127.0.0.1:4000)/test")`（参考 CounterWorkload）
2. 建表：`CREATE TABLE IF NOT EXISTS chaos_set (k INT PRIMARY KEY, v INT)`
3. 启动 `concurrency` 个 worker goroutine
4. 每个 worker 循环：
   - 检查 ctx.Done()
   - 用原子计数器生成唯一 key：`key := atomic.AddInt64(&counter, 1)`
   - 执行 `INSERT INTO chaos_set (k, v) VALUES (?, ?)` （key 作为 value）
   - 成功后 `written.Store(key, key)`
   - 统计 ops
5. context 取消后等待所有 worker 结束

### 4. 在 Run 方法最后做验证

- 查询 `SELECT k FROM chaos_set`
- 对照 `written` sync.Map，记录缺失的 key 数量
- 调用 `reporter.RecordCheck("set_final", missingCount == 0, ...)`

### 5. main.go 集成

在 main.go 的 workload switch 中添加 `"set"` case：
```go
case "set":
    workloads = append(workloads, &SetWorkload{pdAddr: cluster.PDAddr})
```

注意：main.go 中有两处 workload 解析——一处在 `runWorkloads` 函数（attach 模式），另一处在 `runManaged` 函数（managed 模式）。两处都要添加。

## 参考

读 `tests/chaos/workload.go` 了解 Workload 接口和 CounterWorkload 的实现模式。
读 `tests/chaos/workload_bank.go` 了解更复杂的 workload 实现。
读 `tests/chaos/main.go` 了解 workload 创建位置。

## 约束

- gofmt -s -w 必须通过
- 只用标准库 + go-sql-driver/mysql
- 不修改其他 workload 文件

## 完成后验证

```bash
cd /home/genius/project/cloud-storage-engine/tests/chaos
go build -o /dev/null .
gofmt -s -w *.go
```

完成后输出 DONE。