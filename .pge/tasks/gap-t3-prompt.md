# Task: T3 — Partition + Pause Nemesis

你是 CSE 项目的 Go 开发者。需要为混沌测试框架添加 PartitionNemesis 和 PauseNemesis。

## 现有代码

`tests/chaos/nemesis.go` 定义了 Nemesis 接口和 KillNemesis。
`tests/chaos/cluster.go` 有 `GetStoreInfo()` 返回 `[]StoreInfo`（含 ID, Address, PID）。
`tests/chaos/main.go` 解析 nemesis 名称。

## 目标

在 `tests/chaos/nemesis.go` 中新增两个 Nemesis 实现。

### 1. PauseNemesis

```go
type PauseNemesis struct {
    Target KillTarget  // 复用已有的 KillTarget 枚举
}
```

- `Name() string` 返回 `"pause"`
- `Inject(cluster *Cluster) error`:
  1. 获取 store info
  2. 根据 Target 选择目标 store（复用 KillNemesis 的选目标逻辑：findLeaderStore + 按 target 过滤）
  3. `syscall.Kill(pid, syscall.SIGSTOP)` 暂停进程
  4. sleep 10-30s（随机）
  5. `syscall.Kill(pid, syscall.SIGCONT)` 恢复进程
  6. 等待 store 恢复 Up + region consistency（复用 cluster.WaitForStoreUp + WaitForRegionConsistency）

### 2. PartitionNemesis

```go
type PartitionNemesis struct {
    Target KillTarget
}
```

- `Name() string` 返回 `"partition"`
- `Inject(cluster *Cluster) error`:
  1. 获取 store info
  2. 根据 Target 选择目标 store
  3. 从 store.Address 解析端口号
  4. `iptables -A INPUT -p tcp --dport <port> -j DROP` 阻断流量
  5. 也阻断 OUTPUT：`iptables -A OUTPUT -p tcp --sport <port> -j DROP`
  6. sleep 10-30s（随机）
  7. 移除规则：`iptables -D INPUT ...` + `iptables -D OUTPUT ...`
  8. 等待 store 恢复 + region consistency

**权限降级**：如果 iptables 命令失败（exit code 非 0），打印 warning 到 stderr 并返回 nil（不 crash）。仅在 stderr 打印 `[partition] WARNING: iptables failed (need root?), skipping`。

### 3. 重构：提取选目标逻辑

KillNemesis.Inject 中选目标的逻辑（findLeaderStore + 按 target 过滤 candidates）可以提取为一个辅助函数：
```go
func selectTargetStore(cluster *Cluster, target KillTarget) (uint64, error)
```
让 KillNemesis/PauseNemesis/PartitionNemesis 都复用。

### 4. main.go 集成

在 main.go 的 nemesis switch 中添加 `"partition"` 和 `"pause"` case。
注意：main.go 中有两处 nemesis 解析（runWorkloads 和 runManaged），都要添加。

## 参考

读 `tests/chaos/nemesis.go` 了解 KillNemesis 的完整实现。
读 `tests/chaos/cluster.go` 了解 StoreInfo 结构和可用方法。
读 `tests/chaos/main.go` 了解 nemesis 创建位置。

`tests/chaos/manual/partition.sh` 是 bash 版 partition 实现，可以参考 iptables 规则格式。

## 约束

- gofmt -s -w 必须通过
- 需要 import `"syscall"`, `"math/rand"`, `"net"` (用于 SplitHostPort)
- 不修改 KillNemesis 的行为（但可以重构共享逻辑）
- iptables 规则需要 cleanup（即使 sleep 中断了，也要在 defer 中移除规则）

## 完成后验证

```bash
cd /home/genius/project/cloud-storage-engine/tests/chaos
go build -o /dev/null .
gofmt -s -w *.go
```

完成后输出 DONE。