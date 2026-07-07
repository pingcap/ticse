# Task: T3 — Partition + Pause Nemesis

## Outcome

为 Go chaos 框架添加 PartitionNemesis（iptables 网络分区）和 PauseNemesis（SIGSTOP/SIGCONT）。

## Context

参考设计文档 `docs/design/2f1a-test-design.md` §nemesis/：
- PartitionNemesis: `iptables -A INPUT -p tcp --dport <port> -j DROP` + 定时后 `-D` 移除
- PauseNemesis: `syscall.Kill(pid, syscall.SIGSTOP)` + 定时后 `SIGCONT`

现有 Nemesis 接口在 `tests/chaos/nemesis.go` 中定义，KillNemesis 已实现。

## Requirements

### 1. PartitionNemesis

```go
type PartitionNemesis struct {
    Target KillTarget  // 复用 KillTarget 枚举
}
```

- Inject：
  1. 通过 `cluster.GetStoreInfo()` 获取目标 store 的 PID 和端口
  2. 用 `iptables -A INPUT -p tcp --dport <port> -j DROP` 阻断流量
  3. sleep 10-30s（随机）
  4. 用 `iptables -D INPUT -p tcp --dport <port> -j DROP` 移除规则
- **权限降级**：如果 iptables 命令失败（非 root），打印 warning 并返回 nil error，不 crash
- Name() 返回 `"partition"`

### 2. PauseNemesis

```go
type PauseNemesis struct {
    Target KillTarget
}
```

- Inject：
  1. 通过 `cluster.GetStoreInfo()` 获取目标 store 的 PID
  2. `syscall.Kill(pid, syscall.SIGSTOP)` 暂停进程
  3. sleep 10-30s（随机）
  4. `syscall.Kill(pid, syscall.SIGCONT)` 恢复进程
- Name() 返回 `"pause"`

### 3. main.go 集成

在 main.go 的 nemesis 解析中添加 `"partition"` 和 `"pause"` case。

### 4. 超时

Partition 和 Pause 的 sleep 时间使用随机 10-30s（与 KillNemesis 类似但更长，因为需要观察故障影响）。
注意：Inject 方法在 nemesis ticker 的 goroutine 中调用，会阻塞 ticker 直到 Inject 完成。这是正确的行为（串行故障注入）。

## Files to Modify

- `tests/chaos/nemesis.go` — 添加 PartitionNemesis + PauseNemesis（同文件，与 KillNemesis 一起）
- `tests/chaos/main.go` — 添加 partition/pause nemesis 解析

## Verify

```bash
cd tests/chaos && go build -o chaos-test .
gofmt -s -w *.go
# Pause nemesis 不需要 root：
./chaos-test --workload counter --nemesis pause --time-limit 15s --attach
# report.json 中 nemesis_pause 为 PASS
# Partition nemesis 需要 root，验证降级行为：
# (非 root 下应 warning 但不 crash)
```