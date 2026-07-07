# Task: T2 — Set Workload

## Outcome

实现 Set workload（L3-W3）：并发 worker 各自写入唯一 key，最终验证所有已确认写入可读、无丢失。

## Context

参考设计文档 `docs/design/2f1a-test-design.md` §L3-W3:
- 不变量：并发 worker 各自写入唯一值，最终读取的 set 必须包含所有已确认写入的值
- 故障注入：kill / partition
- 通过条件：所有已确认的写入最终可读，无丢失

现有 workload 接口在 `tests/chaos/workload.go` 中定义。Counter 和 Bank workload 已实现，参考它们的实现模式。

## Requirements

### 1. SetWorkload struct

```go
type SetWorkload struct {
    cluster   *Cluster
    pdAddr    string
    db        *sql.DB
    written   sync.Map  // 记录已确认写入的 key → value
}
```

### 2. Run 方法

- 实现 `Workload` 接口（参考 `workload.go` 中 `CounterWorkload`）
- 每个 worker goroutine 循环写入唯一 key：
  ```sql
  INSERT IGNORE INTO chaos_set (k, v) VALUES (?, ?)
  ```
  或用 `INSERT ... ON DUPLICATE KEY UPDATE` 保证幂等
- key 使用原子递增计数器生成（`atomic.AddInt64`），value 设为 key 的值
- 成功写入后记录到 `written` sync.Map（`written.Store(key, value)`）
- context 取消后停止

### 3. Verify 方法

- 读取 `chaos_set` 表所有行
- 对照 `written` map，检查每个已确认写入的 key 是否存在
- 记录缺失的 key 数量
- 调用 `reporter.RecordCheck("set_final", missingCount == 0, ...)`

### 4. 表初始化

- 在 Run 开始时 `CREATE TABLE IF NOT EXISTS chaos_set (k INT PRIMARY KEY, v INT)`
- 不 DROP（保持与 Counter/Bank workload 一致的行为）

### 5. main.go 集成

在 main.go 的 workload 解析中添加 `"set"` case。

## Files to Modify

- `tests/chaos/workload_set.go` — 新文件
- `tests/chaos/main.go` — 添加 `"set"` workload 解析

## Verify

```bash
cd tests/chaos && go build -o chaos-test .
gofmt -s -w *.go
# Attach 模式测试（需要已有集群）：
./chaos-test --workload set --time-limit 10s --concurrency 4 --attach
# report.json 中 set_final 为 PASS
```