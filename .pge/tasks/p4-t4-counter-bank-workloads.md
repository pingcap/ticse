# Task: T4 — Counter + Bank Workload 实现

## Goal
基于 T3 的 Chaos Framework，实现 L3-W1 (Counter) 和 L3-W2 (Bank) 两个 workload，配合 KillNemesis 运行验证。

## Files (scope)
- `tests/chaos/workload_counter.go` — Counter workload 实现
- `tests/chaos/workload_bank.go` — Bank workload 实现
- `tests/chaos/nemesis.go` — 完善 KillNemesis（含随机间隔、kill 后等待）

## Estimated Size
M (~250 行 Go)

## Dependencies
- T3: Chaos Framework 已编译通过

## 实现细节

### Counter Workload (L3-W1)
```go
type CounterWorkload struct {
    Key       string  // 默认 "counter"
    TotalOps  int     // 总操作数 M（默认 10000）
}

// 不变量: final_value == TotalOps
//
// 每个 worker goroutine:
// for i := 0; i < TotalOps / concurrency; i++ {
//   for {
//     txn, _ := client.Begin()
//     val, _ := txn.Get(context.TODO(), []byte(key))
//     v, _ := strconv.Atoi(string(val))
//     txn.Set([]byte(key), []byte(strconv.Itoa(v+1)))
//     err := txn.Commit(context.TODO())
//     if err == nil { break }
//     // conflict → retry
//   }
// }
```
- Nemesis 运行期间持续做写入
- 所有 goroutine 完成后，读取最终值，验证 == TotalOps
- **故障注入时可能提交失败（leader 切换）**— 设计上允许 retry，但记录失败次数

### Bank Workload (L3-W2)
```go
type BankWorkload struct {
    AccountCount int     // K（默认 10）
    InitialBalance int64 // 初始余额（默认 100）
}

// 不变量: sum(all_balances) == K * 100
//
// 每个 worker goroutine:
// for {
//   from, to := randomPair(K)
//   amount := rand.Int63n(100) + 1
//   txn, _ := client.Begin()
//   b1 := get(txn, fmt.Sprintf("bank/%d", from))
//   b2 := get(txn, fmt.Sprintf("bank/%d", to))
//   if b1 < amount { txn.Commit(); continue }  // skip
//   set(txn, fmt.Sprintf("bank/%d", from), b1-amount)
//   set(txn, fmt.Sprintf("bank/%d", to), b2+amount)
//   err := txn.Commit(context.TODO())
//   if err == nil { break }
// }
```
- 定期校验（每 500 次成功转账）：`sum == K * 100`
- 校验结果通过 CheckReporter 报告
- KillNemesis 随机中断转账

### Nemesis 完善
- KillNemesis.Inject(): 随机选一个 TiKV, `kill -9`, 等待 10-60s, restart
- KillNemesis 的 kill 目标**排除当前 leader**（确保 kill follower 场景）
- `--kill-target` flag: `random` / `follower` / `leader`（分别对应不同类型的测试）

## Acceptance
1. `cd tests/chaos && go build -o chaos-test .` 编译通过
2. `./chaos-test --workload counter --nemesis none --concurrency 4 --time-limit 30s` 跑完，counter 最终值正确
3. `./chaos-test --workload bank --nemesis none --concurrency 4 --time-limit 30s` 跑完，bank 总额正确
4. `./chaos-test --workload counter --nemesis kill --kill-target follower --concurrency 8 --time-limit 2m` 跑完，counter 最终值正确、不丢失
5. 输出 JSON report 文件包含所有 check 结果