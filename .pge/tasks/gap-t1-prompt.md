# Task: T1 — Go 程序集群生命周期管理 (ManagedCluster)

你是 CSE (Cloud Storage Engine) 项目的 Go 开发者。需要为混沌测试框架添加集群生命周期管理功能。

## 现有代码

当前 `tests/chaos/` 目录下有这些 Go 文件：
- `cluster.go` — PD API 客户端 (Cluster struct)，有 GetStoreInfo/KillStore/RestartStore/WaitForStoreUp 等方法
- `main.go` — CLI 入口，解析 flags，运行 workloads + nemesis
- `tikv_args.go` — 有**硬编码路径**需要移除 (tikvConfDir, tikvDataBase, tikvBasePort)
- `nemesis.go` — KillNemesis
- `workload.go` — CounterWorkload + Workload interface
- `workload_bank.go` — BankWorkload
- `checker.go` — CheckReporter

## 目标

1. **新增 ManagedCluster** — 能自管理集群生命周期：启动 MinIO + PD + TiKV + TiDB → 配置 2F1A → 运行 → 清理
2. **移除硬编码路径** — tikv_args.go 中的常量改为动态参数
3. **main.go 增加 --managed flag** — 切换 managed/attach 模式

## 具体要求

### 1. 新建文件 `tests/chaos/managed_cluster.go`

实现 ManagedCluster struct：

```go
type ManagedCluster struct {
    pdBin    string
    tikvBin  string
    tidbBin  string
    minioBin string
    mcBin    string
    dataDir  string // os.MkdirTemp 创建

    pdPort    int
    tidbPort  int
    minioPort int
    tikvPorts []int

    processes []*os.Process
    *Cluster           // 嵌入已有 Cluster
}
```

#### Start() 方法

参考 `/home/genius/project/tidb-cse/.run/start.sh` 的逻辑，用 Go 实现：

1. 创建临时数据目录 (os.MkdirTemp)
2. **启动 MinIO**: `minio server <dataDir>/minio-data --address :<minioPort>`
   - 等待 MinIO 健康 (HTTP GET `http://127.0.0.1:<minioPort>/minio/health/live`)
3. **创建 S3 bucket**: `mc alias set local http://127.0.0.1:<minioPort> minioadmin minioadmin && mc mb local/cse-test`
4. **生成 PD 配置** (pd.toml):
   ```toml
   [replication]
   max-replicas = 2

   [keyspace]
   pre-alloc = ["SYSTEM"]

   [schedule]
   patrol-region-interval = "100ms"
   max-store-down-time = "30s"
   ```
5. **启动 PD**:
   ```
   pd-server --name=pd-0 --config=<pd.toml> --data-dir=<dataDir>/pd-0/data \
     --peer-urls=http://127.0.0.1:<pdPeerPort> --advertise-peer-urls=http://127.0.0.1:<pdPeerPort> \
     --client-urls=http://127.0.0.1:<pdPort> --advertise-client-urls=http://127.0.0.1:<pdPort> \
     --log-file=<dataDir>/pd-0/pd.log --initial-cluster=pd-0=http://127.0.0.1:<pdPeerPort>
   ```
   - 等待 PD 健康 (HTTP GET `/pd/api/v1/health`)
6. **为每个 TiKV 生成配置** (tikv-N.toml):
   ```toml
   [storage]
   reserve-space = 0
   reserve-raft-space = 0
   api-version = 2
   enable-ttl = true

   [dfs]
   prefix = "tikv"
   s3-endpoint = "http://127.0.0.1:<minioPort>"
   s3-key-id = "minioadmin"
   s3-secret-key = "minioadmin"
   s3-bucket = "cse-test"
   s3-region = "local"

   [rfengine]
   wal-sync-dir = "<dataDir>/tikv-N/raft-wal"
   ```
7. **启动 N 个 TiKV**:
   ```
   tikv-server --addr=127.0.0.1:<tikvPort> --advertise-addr=127.0.0.1:<tikvPort> \
     --status-addr=127.0.0.1:<statusPort> --pd-endpoints=http://127.0.0.1:<pdPort> \
     --config=<tikv-N.toml> --data-dir=<dataDir>/tikv-N/data --log-file=<dataDir>/tikv-N/tikv.log
   ```
   - 等待所有 store 注册到 PD (GetStoreInfo 返回 N 个 store)
8. **启动 TiDB**:
   ```
   tidb-server -P <tidbPort> --store=tikv --host=0.0.0.0 --status=<tidbStatusPort> \
     --path=127.0.0.1:<pdPort> --config=<tidb.toml> --log-file=<dataDir>/tidb-0/tidb.log
   ```
   - tidb.toml:
     ```toml
     keyspace-name = "SYSTEM"
     split-table = true
     store = "tikv"
     path = "127.0.0.1:<pdPort>"
     ```
   - 等待 TiDB 端口可达 (net.DialTimeout)
9. **配置 2F1A** — 两步 API 调用:
   - Step 1: POST `/pd/api/v1/config/schedule` with JSON `{"enable-witness": "true"}`
   - Step 2: POST `/pd/api/v1/config/rule` with JSON:
     ```json
     {"group_id":"pd","id":"witness","index":100,"start_key":"","end_key":"","role":"voter","is_witness":true,"count":1}
     ```
   - 等待所有 region 变为 2F1A (轮询 regions API，确认有 witness peer)

#### Stop() 方法

1. Kill 所有子进程 (TiDB → TiKV → PD → MinIO)，逆序 kill
2. os.RemoveAll(dataDir)

#### 端口分配

```go
func freePort() int {
    l, err := net.Listen("tcp", ":0")
    if err != nil { panic(err) }
    defer l.Close()
    return l.Addr().(*net.TCPAddr).Port
}
```

#### 进程管理

每个子进程用 `exec.Command(binary, args...).Start()` 启动。
记录到 `processes []*os.Process`。
Stop 时 `process.Signal(syscall.SIGKILL)` 或 `process.Kill()`。

### 2. 修改 `tests/chaos/tikv_args.go`

- **移除所有硬编码常量** (tikvConfDir, tikvDataBase, tikvBasePort)
- `GetStoreArgs` 改为从 `/proc/<PID>/cmdline` 读取原始启动参数（参考 `tests/chaos/manual/lib.sh` 中的 `refresh_store_cache` 实现）
- 或者更简单：在 attach 模式下，从 /proc/<PID>/cmdline 读取完整 args

具体改法：
- 新增 `GetStoreArgsFromProc(storeID uint64, storeInfos []StoreInfo) ([]string, error)` — 从 /proc/<PID>/cmdline 读取参数
- `GetStoreArgs` 改为调用 `GetStoreArgsFromProc`
- `storeIndexFromPort` 函数移除（不再需要基于固定 base port 计算）
- `FindTiKVPids` 保持不变（它已经通过 ps aux 匹配地址）

### 3. 修改 `tests/chaos/main.go`

新增 flags:
```go
managed := flag.Bool("managed", false, "Manage cluster lifecycle (start/stop PD+TiKV+TiDB)")
pdBin := flag.String("pd-bin", "", "PD binary path (managed mode)")
tidbBin := flag.String("tidb-bin", "", "TiDB binary path (managed mode)")
minioBin := flag.String("minio-bin", "", "MinIO binary path (managed mode)")
mcBin := flag.String("mc-bin", "", "mc (MinIO Client) binary path (managed mode)")
tikvCountManaged := flag.Int("tikv-count-managed", 2, "Number of TiKV nodes (managed mode)")
```

在 main() 开头：
```go
if *managed {
    // Validate binary paths
    // Create ManagedCluster, Start()
    // defer cluster.Stop()
    // Use cluster.Cluster for workload/nemesis
} else {
    // Existing attach mode
}
```

**退出码规范**：
- 环境错误 (PD unreachable, binary not found): `fmt.Fprintf(os.Stderr, ...); os.Exit(2)`
- 不变量 fail: `os.Exit(1)` (已有)
- 全部通过: `os.Exit(0)` (Go 默认)

将 `log.Fatalf` 改为 `fmt.Fprintf(os.Stderr, ...) + os.Exit(2)` 用于环境错误。

### 4. 不破坏现有功能

- 已有的 Cluster struct 和所有方法保持不变
- ManagedCluster 嵌入 Cluster，复用 PD API 方法
- `--attach` 模式（默认）行为不变
- 已有的 workload (counter, bank) 和 nemesis (kill) 不修改

## 约束

- `gofmt -s -w` 必须通过
- Go module: `github.com/tikv/tikv/tests/chaos`
- 只用标准库 + 已有依赖 (go-sql-driver/mysql)
- 进程启动用 exec.Command，不用 nohup
- 所有日志输出到 stderr (fmt.Fprintf(os.Stderr, ...))

## 完成后验证

```bash
cd /home/genius/project/cloud-storage-engine/tests/chaos
go build -o chaos-test .
gofmt -s -w *.go
# 检查编译通过即可（managed 模式需要真实 binary 才能端到端测试）
```

完成后输出 DONE。