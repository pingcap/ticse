# Task: T1 — Go 程序集群生命周期管理

## Outcome

重写 `tests/chaos/cluster.go`，使 Go 程序能自管理完整集群生命周期（MinIO + PD + TiKV + TiDB），或 attach 到已有集群。

## Context

当前 `cluster.go` 只有 PD API 客户端功能，不能启动/停止进程。需要增加 `ManagedCluster` 能力。

参考 `start.sh`（`/home/genius/project/tidb-cse/.run/start.sh`）了解完整启动流程：MinIO → PD → TiKV → TiDB → 2F1A 配置。

## Requirements

### 1. ManagedCluster struct

```go
type ManagedCluster struct {
    pdBin     string
    tikvBin   string
    tidbBin   string
    minioBin  string
    mcBin     string
    dataDir   string        // 临时目录 (os.MkdirTemp)
    
    // Dynamic port allocation
    pdPort    int
    tidbPort  int
    minioPort int
    tikvPorts []int         // N 个 TiKV 端口
    
    // Process handles
    processes []*os.Process
    
    // Cluster handle (for PD API)
    *Cluster            // 嵌入已有 Cluster
}
```

### 2. Start() 方法

按 start.sh 的逻辑实现：
1. 创建临时数据目录
2. 启动 MinIO（`minio server <dir> --address :<port>`），等待健康
3. 用 `mc` 创建 bucket
4. 生成 PD 配置（`pd.toml`：max-replicas=2, keyspace pre-alloc, patrol-region-interval, max-store-down-time）
5. 启动 PD（参考 start.sh 的参数），等待 `/pd/api/v1/health` 返回
6. 为每个 TiKV 生成配置（tikv-N.toml：api-version=2, enable-ttl, dfs/s3 配置, rfengine wal-sync-dir）
7. 启动 N 个 TiKV 实例，等待所有 store 注册到 PD
8. 启动 TiDB（`-P <port> --store=tikv --path=127.0.0.1:<pdPort>`），等待端口可达
9. 配置 2F1A placement rule（通过 PD API `PUT /pd/api/v1/config/rules` 或 `PUT /pd/api/v1/config/rule`）

### 3. 配置 2F1A Placement Rule

**关键发现：PD 的 2F1A 配置需要两步 API 调用（不是通过 pd.toml）：**

**Step 1: 启用 witness 功能**
```bash
curl -X POST http://127.0.0.1:<pdPort>/pd/api/v1/config/schedule \
  -H 'Content-Type: application/json' \
  -d '{"enable-witness": "true"}'
```

**Step 2: 添加 witness placement rule**
```bash
curl -X POST http://127.0.0.1:<pdPort>/pd/api/v1/config/rule \
  -H 'Content-Type: application/json' \
  -d '{
    "group_id": "pd",
    "id": "witness",
    "index": 100,
    "start_key": "",
    "end_key": "",
    "role": "voter",
    "is_witness": true,
    "count": 1
  }'
```

PD 的 `pd.toml` 只设置 `max-replicas = 2`（2 个 voter），witness 规则通过 API 添加。

注意：默认的 pd rule 有 `count=2` 的 voter rule。加上 witness rule 后，每个 region 会有 2 voter + 1 witness = 2F1A。

**参考代码**：
- `/home/genius/project/pd-cse/pkg/schedule/placement/rule.go` — `Witness PeerRoleType = "witness"`（line 43），`Rule.IsWitness bool`（line 77）
- `/home/genius/project/pd-cse/pkg/schedule/placement/rule_manager.go` — 默认 witness rule（line 123）
- `/home/genius/project/pd-cse/server/api/router.go` — rule API 路由（line 189-190）
- `/home/genius/project/tidb-cse/.run/start.sh` — bash 启动脚本参考（完整启动流程）

### 4. Stop() 方法

1. Kill 所有子进程（TiDB → TiKV → PD → MinIO）
2. 清理临时数据目录

### 5. 端口分配

使用 `net.Listen(":0")` 获取可用端口，close listener 后返回端口号。避免端口冲突。

### 6. main.go 集成

在 main.go 中：
- `--managed` flag：使用 ManagedCluster.Start() 启动集群
- `--attach` flag（默认）：连接已有 PD
- managed 模式结束后 defer cluster.Stop()

### 7. 不破坏现有功能

- 已有的 `Cluster` struct 和所有方法保持不变（PD API 客户端）
- ManagedCluster 嵌入 Cluster，复用 PD API 方法
- `--attach` 模式行为不变

## Files to Modify

- `tests/chaos/cluster.go` — 新增 ManagedCluster struct + Start/Stop/Configure2F1A
- `tests/chaos/main.go` — 增加 `--managed` flag + binary 路径参数
- `tests/chaos/tikv_args.go` — 移除硬编码常量，改为动态参数

## Verify

```bash
cd tests/chaos && go build -o chaos-test .
gofmt -s -w *.go
./chaos-test --managed \
  --pd-bin /home/genius/project/pd-cse/bin/pd-server \
  --tikv-bin ../../target/debug/tikv-server \
  --tidb-bin /home/genius/project/tidb-cse/bin/tidb-server \
  --minio-bin /home/genius/Downloads/minio \
  --mc-bin /home/genius/Downloads/mc \
  --workload counter --time-limit 10s
# 退出码 0，report.json 生成
```