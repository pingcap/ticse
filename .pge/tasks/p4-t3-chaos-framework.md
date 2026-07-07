# Task: T3 — L3 Chaos Framework (Go)

## Goal
编写 Go 混沌测试框架，包含集群进程管理、workload runner、nemesis 故障注入、checker 验证四部分。作为 T4/T5 的基础。

## Files (scope)
新建 `tests/chaos/` 目录，Go 模块结构：

- `tests/chaos/go.mod` — Go module 定义，依赖 `github.com/tikv/client-go/v2`
- `tests/chaos/main.go` — 入口：解析 flags、启动集群、运行 workloads + nemesis、输出报告
- `tests/chaos/cluster.go` — 集群进程管理（启动/停止/重启 TiKV、获取 PID、查询 PD API）
- `tests/chaos/workload.go` — Workload 接口定义（`Run(ctx, client, reporter)`）
- `tests/chaos/nemesis.go` — Nemesis 接口定义 + KillNemesis 实现
- `tests/chaos/checker.go` — 不变量验证器接口 + 报告生成

## Estimated Size
L (~400 行 Go)

## Dependencies
- T1: 2F1A 集群运行
- 本地 Go 工具链已安装

## 模块设计

### main.go
```go
flags:
  --pd-endpoints   default "127.0.0.1:2379"
  --tikv-bin       default "../../target/debug/tikv-server"  // 或 release
  --tikv-count     default 2
  --workload       default "counter"   // comma-sep: "counter,bank"
  --nemesis        default "kill"      // comma-sep: "kill,partition"
  --concurrency    default 8
  --time-limit     default "1h"
  --output         default "report.json"
  --pd-data-dir    default "/tmp/chaos-pd-data"
  --tikv-data-dirs default "/tmp/chaos-tikv-0,/tmp/chaos-tikv-1"
```

### cluster.go
支持两种模式：
- **Attach 模式**（`--attach` flag）：使用已有的 PD + TiKV 集群（如当前运行中的集群）
- **Managed 模式**（默认）：自行启动/停止 PD + TiKV 进程

```go
type Cluster struct {
    PDAddr     string  // "127.0.0.1:2379"
    TikvProcs  []*Process  // managed mode only
    AttachMode bool
}
```
- `KillStore(idx int)` — `kill -9` 指定 TiKV
- `RestartStore(idx int)` — 重启被杀的 TiKV（managed mode 用保存的命令行 args）
- `GetStorePids() []int` — 获取所有 TiKV PID
- `WaitForStores(count int) error` — 等待指定数量的 store 上线
- `GetLeaderCount() int` — 通过 PD API 获取 leader 总数

### workload.go
```go
type Workload interface {
    Name() string
    // Run runs the workload. Returns when complete.
    // reporter is called for each check/verification.
    Run(ctx context.Context, client *tikv.TxnClient, concurrency int, reporter CheckReporter) error
}
```

### nemesis.go
```go
type Nemesis interface {
    Name() string
    Inject(cluster *Cluster) error  // 注入一次故障
}

type KillNemesis struct { ... }  // kill -9 + sleep + restart
type PartitionNemesis struct { ... }  // iptables DROP + sleep + iptables -D
```

### checker.go
```go
type CheckReporter interface {
    RecordCheck(name string, pass bool, detail string)
    Summary() CheckSummary  // pass/fail count + details
}
```

## Acceptance
1. `cd tests/chaos && go build -o chaos-test .` 编译通过
2. `./chaos-test --help` 显示所有 flags
3. 空跑（`--workload none --nemesis none --time-limit 10s`）不报错
4. 框架代码遵循 Go 标准格式（`gofmt -s -w`）