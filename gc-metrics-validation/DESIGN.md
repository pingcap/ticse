# GC metrics 验证方案设计

本文档定义 PR #5538 的本地验证方案。验证方案使用一个真实的本地
TiDB-X 集群，覆盖集群启动、负载写入、PD GC safe point 推进、TiKV
metrics 抓取，以及指标断言。

## 背景

PR #5538 增强了 GC 相关监控指标，核心变化是 TiKV 侧新增
`tikv_raftstore_keyspace_gc_safe_points`，用于按 keyspace 暴露 TiKV 从
PD 拉到的 GC safe point。同时，TiKV 仍保留 null-keyspace 的 legacy
指标 `tikv_gcworker_autogc_safe_point`。

新指标不能对所有 keyspace 无条件上报。实现复用
`raftstore.skip-storage-size-metrics-threshold`，只为聚合 storage size
达到阈值的非 null keyspace 上报 safe point，并清理不再符合条件的
stale series。

## 目标

验证脚本必须提供一个默认快速、可重复运行的本地验证流程。默认流程降低
storage-size 阈值并写入小规模负载，以便快速验证最关键的指标行为。

默认流程必须验证以下行为：

- 本地 TiDB-X 集群能使用当前 PR 的 TiKV binary 启动。
- PD 中存在 `keyspace1` 和 `keyspace2`。
- `keyspace1` 的 storage size 低于阈值。
- `keyspace2` 的 storage size 达到或超过阈值。
- PD 中两个 keyspace 都有非零 GC safe point。
- TiKV 只为 `keyspace2` 暴露
  `tikv_raftstore_keyspace_gc_safe_points`。
- TiKV 不为低于阈值的 `keyspace1` 暴露该新指标。
- `tikv_gcworker_autogc_safe_point` 仍存在。
- 新指标使用 `keyspace_name` label，不使用 `<unknown_...>` fallback。

## 非目标

默认验证流程不覆盖所有 GC 或 dashboard 行为。以下内容不属于第一版默认
范围：

- 自动断言不通过 Prometheus 查询指标，而是直接抓取 TiKV `/metrics`。
- 自动断言不验证 Grafana dashboard 页面渲染。启动脚本只负责导入当前
  worktree 的 TiKV Details dashboard，方便手工检查。
- 不默认模拟 legacy fallback，也就是
  `GetAllKeyspacesGCStates` 不可用时的清理行为。
- 不替代已有 Rust 单元测试，例如
  `cargo test --package rfstore gc_safe_point_metric --features testexport`。
- 不运行全 workspace 测试。

## 目录结构

所有验证方案相关文件都放在 `gc-metrics-validation/` 下。实现阶段建议使用
以下结构：

```text
gc-metrics-validation/
  DESIGN.md
  README.md
  run-validation.sh
  start-gc-metrics-cluster.sh
  stop-cluster.sh
  config/
    pd.toml
    tikv.toml.tpl
  cmd/
    pd-gcctl/
      main.go
  scripts/
    wait-http.sh
    wait-mysql.sh
    load-keyspace.sh
    scrape-metrics.sh
    verify-metrics.py
  sql/
    prepare.sql
    load.sql.tpl
  output/
    .gitignore
```

`output/` 存放运行时产物，不提交日志、metrics 抓取结果，或临时数据文件。

## 集群拓扑

验证集群由 tiup playground 启动一个 PD、一个 TiKV、一个 TiKV worker、
Prometheus、Grafana、一个 `SYSTEM` TiDB，以及一个 `keyspace1` TiDB。验证脚本
再额外启动一个 `keyspace2` TiDB。两个 user TiDB 分别绑定到不同 keyspace，
这样 SQL 负载能明确写入目标 keyspace。

默认端口如下：

- PD client: `127.0.0.1:2379`
- PD peer: `127.0.0.1:2380`
- TiKV raft: `127.0.0.1:20160`
- TiKV status: `127.0.0.1:20180`
- TiKV worker: `127.0.0.1:19000`
- TiDB for SYSTEM bootstrap: `127.0.0.1:4000`
- TiDB status for SYSTEM bootstrap: `127.0.0.1:10080`
- TiDB for `keyspace1`: `127.0.0.1:4001`
- TiDB status for `keyspace1`: `127.0.0.1:10081`
- TiDB for `keyspace2`: `127.0.0.1:4002`
- TiDB status for `keyspace2`: `127.0.0.1:10082`
- Grafana: `127.0.0.1:3000`
- MinIO S3 endpoint: `127.0.0.1:9000`

Next-gen TiDB requires the `SYSTEM` keyspace to be bootstrapped before user
keyspace TiDBs start. The startup script delegates the main topology to
`tiup playground --mode tidb-x`, which keeps the `SYSTEM` TiDB running and
also starts Prometheus and Grafana. Current playground starts multiple user
TiDBs in `keyspace1`, so the validation script starts `keyspace2` TiDB itself
after playground is ready.

TiUP playground 自带的 TiKV Details dashboard 可能落后于当前分支。启动脚本在
Grafana ready 后会用当前 worktree 的 `metrics/grafana/tikv_details.json`
覆盖 playground data dir 中的 provisioned dashboard，并触发 Grafana dashboard
reload。这样手工查看的 `TiKV Side GC Safe Points` 面板会使用当前分支的
PromQL。

`start-gc-metrics-cluster.sh` 默认使用当前 worktree 下的 TiKV binary，也支持通过
环境变量显式指定 TiDB、PD、TiKV binary。

## 关键配置

验证流程需要缩短 PD heartbeat 和 GC safe point 更新周期。否则默认配置会
让本地验证等待时间过长。

TiKV 验证配置必须包含：

```toml
[pd]
report-store-size-with-keyspace-name = true

[raftstore]
pd-heartbeat-tick-interval = "2s"
pd-store-heartbeat-tick-interval = "2s"
update-gc-safe-point-interval = "2s"
skip-storage-size-metrics-threshold = "1MiB"

[storage]
reserve-space = 0
api-version = 2
enable-ttl = true

[ia]
enabled = true

[gc]
enable-safe-point-v2 = true

[rocksdb.defaultcf]
write-buffer-size = "1MiB"
max-write-buffer-number = 2

[rocksdb.writecf]
write-buffer-size = "1MiB"
max-write-buffer-number = 2
```

PD 验证配置必须预创建两个 keyspace：

```toml
[keyspace]
pre-alloc = ["keyspace1", "keyspace2"]
```

`report-store-size-with-keyspace-name = true` 很重要。它让 storage-size metrics
使用 `keyspace_name` label，并让 TiKV 启动时预加载 keyspace name cache。
这样验证结果不会被 `<unknown_...>` fallback 干扰。

默认本地 smoke 会把 default/write CF 的 write buffer 调到 `1MiB`。这是为了让
`keyspace2` 的 `2MiB` 负载快速 flush 并进入 region approximate size，从而在
60 秒轮询窗口内触发 `skip-storage-size-metrics-threshold = "1MiB"`。

## 组件职责

验证包按职责拆分脚本和工具。每个组件只做一类事情，便于定位失败原因。

### `run-validation.sh`

`run-validation.sh` 是主入口，负责串联完整验证流程。它启动集群，写入负载，
推进 PD GC safe point，等待 TiKV 指标更新，抓取 metrics，并执行断言。

主入口还负责生成运行报告。默认情况下，脚本结束时会停止集群。设置
`KEEP_CLUSTER=1` 时，脚本保留现场并打印停止命令。

### `start-gc-metrics-cluster.sh`

`start-gc-metrics-cluster.sh` 负责启动验证集群。它必须先检查端口和 binary，
准备 TiKV 配置和对象存储，再通过 tiup playground 启动主集群。Grafana ready
后，脚本导入当前 worktree 的 TiKV Details dashboard。playground ready 后，
脚本额外启动 `keyspace2` TiDB。

脚本启动成功后写入 `output/cluster.env`。这个文件记录 data dir、端口、
metrics URL，以及进程信息，供后续脚本复用。

### `stop-cluster.sh`

`stop-cluster.sh` 读取 `output/cluster.env` 并停止验证集群。它先停止脚本补充
启动的 `keyspace2` TiDB，再停止 tiup playground。如果 MinIO 是本轮验证自动
启动的，它还会停止对应 MinIO 容器。脚本只停止 `cluster.env` 记录的进程和容器，
不通过宽泛的进程名匹配杀掉其他本地进程。

### `cmd/pd-gcctl`

`pd-gcctl` 是 Go 写的小工具，负责所有 PD GC API 操作。它必须直接使用 PD Go
client，而不是手写 gRPC 请求。

工具需要支持以下能力：

```bash
go run ./cmd/pd-gcctl --pd 127.0.0.1:2379 keyspace-id --name keyspace1
go run ./cmd/pd-gcctl --pd 127.0.0.1:2379 advance --keyspace-id 1 --safe-point 123456
go run ./cmd/pd-gcctl --pd 127.0.0.1:2379 states
```

`advance` 命令先调用 `AdvanceTxnSafePoint`，再调用 `AdvanceGCSafePoint`。
`states` 命令调用 `GetAllKeyspacesGCStates`，用于交叉校验 PD 中的 GC state。

### `scripts/load-keyspace.sh`

`load-keyspace.sh` 通过 MySQL client 连接指定 TiDB 端口写入数据。脚本不需要
理解 keyspace ID，因为 TiDB 端口已经绑定到对应 keyspace。

默认负载如下：

- `keyspace1` 写入约 `256KiB`，低于默认 `1MiB` 阈值。
- `keyspace2` 写入约 `2MiB`，高于默认 `1MiB` 阈值。

payload 使用确定性的 blake2b 伪随机字节生成。这样负载可复现，同时避免重复
字节被压缩后无法推高 storage-size sample。

脚本必须支持通过环境变量调整写入量，便于切换到 `50MiB` 默认阈值验证。

### `scripts/verify-metrics.py`

`verify-metrics.py` 解析 Prometheus text exposition 格式并做断言。它不能只用
`grep` 判断，因为 metric label 顺序和多条 series 容易导致误判。

断言必须基于抓取到的 `output/metrics.txt` 和 PD GC state 输出。失败时，脚本
必须输出缺失或多余的 series，以及当前观察到的 label set。

Prometheus text exposition 会把大整数 safe point 作为浮点数输出，低位可能被
舍入。因此 metrics 侧断言允许一个很小的整数舍入容忍值；PD API 返回的 JSON
state 仍按完整整数精确比较。

## 主验证流程

主流程分为启动、负载、GC safe point、metrics 断言，以及清理五个阶段。
每个阶段必须有明确等待条件，不能只依赖固定 sleep。

1. 启动集群。
   - 检查端口未被占用。
   - 检查 TiDB、PD、TiKV binary 可执行。
   - 校验 TiDB 和 PD 是 Next Generation binary。
   - 校验 TiKV 是 Cloud Storage Engine binary。
   - 如有需要，自动启动 MinIO。
   - 通过 `tiup playground --mode tidb-x` 启动 PD、TiKV、TiKV worker、
     `SYSTEM` TiDB、`keyspace1` TiDB、Prometheus 和 Grafana。
   - 用当前 worktree 的 TiKV Details dashboard 覆盖 playground 自带 dashboard。
   - 额外启动 TiDB for `keyspace2`。
   - 等待 PD API、TiKV `/metrics`、Grafana，以及两个 user TiDB SQL 端口可用。

2. 确认 keyspace。
   - 使用 `pd-gcctl keyspace-id --name keyspace1` 获取 `keyspace1` ID。
   - 使用 `pd-gcctl keyspace-id --name keyspace2` 获取 `keyspace2` ID。
   - 如果任一 keyspace 不存在，验证失败。

3. 写入负载。
   - 通过 `4001` 写入 `keyspace1` 小负载。
   - 通过 `4002` 写入 `keyspace2` 大负载。
   - 轮询 TiKV metrics，等待 `tikv_keyspace_size_bytes` 出现。
   - 确认 `keyspace1` 低于阈值。
   - 确认 `keyspace2` 达到或超过阈值。

4. 推进 GC safe point。
   - 生成本轮验证使用的单调递增 safe point。
   - 对 `keyspace1` 调用 `AdvanceTxnSafePoint` 和 `AdvanceGCSafePoint`。
   - 对 `keyspace2` 调用 `AdvanceTxnSafePoint` 和 `AdvanceGCSafePoint`。
   - 调用 `pd-gcctl states` 读回 PD GC states。
   - 确认两个 keyspace 的 PD GC safe point 都是非零值。

5. 等待 TiKV 拉取 PD GC states。
   - 轮询 TiKV `/metrics`。
   - 等待最长时间必须有限，例如 `60s`。
   - 观察到目标指标后立即进入断言。

6. 执行 metrics 断言。
   - 抓取 `http://127.0.0.1:20180/metrics` 到 `output/metrics.txt`。
   - 调用 `verify-metrics.py`。
   - 写入 `output/report.json`。

7. 清理或保留现场。
   - 默认停止验证集群。
   - 设置 `KEEP_CLUSTER=1` 时保留集群和 data dir。

## 验收标准

默认验证通过必须满足以下全部条件。

### 集群启动

集群启动必须满足这些条件：

- PD、TiKV、两个 TiDB 进程都存活。
- PD API 可访问。
- TiKV `/metrics` 可访问。
- 两个 TiDB 端口都能执行简单 SQL。

### keyspace 元数据

keyspace 元数据必须满足这些条件：

- PD 中存在 `keyspace1` 和 `keyspace2`。
- `pd-gcctl` 能解析出两个 keyspace ID。
- TiKV metrics 使用 `keyspace_name` label。

### storage-size 阈值

负载写入后必须满足这些条件：

- `keyspace1` 聚合 storage size 小于 `GC_METRICS_THRESHOLD`。
- `keyspace2` 聚合 storage size 大于或等于 `GC_METRICS_THRESHOLD`。

### PD GC states

PD GC states 必须满足这些条件：

- `GetAllKeyspacesGCStates` 返回 `keyspace1` 的 GC state。
- `GetAllKeyspacesGCStates` 返回 `keyspace2` 的 GC state。
- 两个 keyspace 的 GC safe point 都是本轮推进后的非零值。

### TiKV metrics

TiKV metrics 必须满足这些条件：

- `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"}` 存在。
- `keyspace2` 的 metric 值匹配 PD 返回的 `NewGCSafePoint`。
- `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace1"}` 不存在。
- `tikv_gcworker_autogc_safe_point` 存在。
- 不存在 `tikv_raftstore_keyspace_gc_safe_points` 的 `<unknown_...>` label，
  除非显式设置 `ALLOW_UNKNOWN_KEYSPACE_LABEL=1`。

## 可选 stale cleanup 验证

默认主流程不运行 stale cleanup 验证，因为 GC safe point 在 PD 中单调不减，
不能简单把某个 keyspace 的 safe point 降回 `0`。stale cleanup 可以作为
可选扩展流程。

建议实现方式如下：

1. 先运行默认主流程，确认 `keyspace2` series 已出现。
2. 提高阈值，例如把 `GC_METRICS_THRESHOLD` 改为 `64MiB`。
3. 重启 TiKV，保留同一 PD 数据。
4. 等待 TiKV 重新聚合 storage-size metrics。
5. 等待下一次 GC safe point update。
6. 断言 `keyspace2` 已不再 reportable。
7. 断言 `tikv_raftstore_keyspace_gc_safe_points{keyspace_name="keyspace2"}`
   从 `/metrics` 中消失。

实现阶段可以通过 `INCLUDE_STALE_CLEANUP=1` 开启该流程。默认跳过时，
`output/report.json` 必须标记 stale cleanup 为 `skipped`。

## 参数

入口脚本通过环境变量控制 binary、端口、负载规模，以及验证行为。

```bash
# Binary paths.
TIDB_BIN=/path/to/tidb-server
PD_BIN=/path/to/pd-server
TIKV_BIN=/path/to/tikv-server
TIKV_WORKER_BIN=/path/to/tikv-worker

# Ports.
PD_CLIENT_PORT=2379
PD_PEER_PORT=2380
TIKV_PORT=20160
TIKV_STATUS_PORT=20180
TIKV_WORKER_PORT=19000
TIDB_SYSTEM_BOOTSTRAP_PORT=4000
TIDB_SYSTEM_BOOTSTRAP_STATUS_PORT=10080
TIDB_KEYSPACE1_PORT=4001
TIDB_KEYSPACE1_STATUS_PORT=10081
TIDB_KEYSPACE2_PORT=4002
TIDB_KEYSPACE2_STATUS_PORT=10082
GRAFANA_PORT=3000

# Object storage.
START_MINIO=auto
CSE_S3_ENDPOINT=http://127.0.0.1:9000
CSE_BUCKET=tiflash
CSE_ACCESS_KEY=minioadmin
CSE_SECRET_KEY=minioadmin
MINIO_CONSOLE_PORT=9001

# Validation strength.
GC_METRICS_THRESHOLD=1MiB
SMALL_BYTES=262144
LARGE_BYTES=2097152
ROW_PAYLOAD_BYTES=8192

# Behavior.
KEEP_CLUSTER=0
INCLUDE_STALE_CLEANUP=0
ALLOW_UNKNOWN_KEYSPACE_LABEL=0
PLAYGROUND_TAG=
```

默认运行命令如下：

```bash
./gc-metrics-validation/run-validation.sh
```

接近默认线上阈值的运行命令如下：

```bash
GC_METRICS_THRESHOLD=50MiB LARGE_BYTES=67108864 \
  ./gc-metrics-validation/run-validation.sh
```

保留现场的运行命令如下：

```bash
KEEP_CLUSTER=1 ./gc-metrics-validation/run-validation.sh
```

## 错误处理

验证脚本必须尽量报告具体失败条件。失败输出必须指向可检查的文件，而不是
只返回非零退出码。

脚本必须覆盖这些错误场景：

- 端口被占用时，输出端口号和占用进程。
- binary 不存在或不可执行时，输出缺失路径。
- binary 类型不匹配时，输出 `-V` 结果。
- PD keyspace 不存在时，输出当前 keyspace 查询结果。
- MySQL 写入失败时，输出对应 TiDB log 路径。
- storage-size metric 不达标时，输出当前 keyspace size samples。
- GC safe point 推进失败时，输出 PD API 错误和当前 GC states。
- metric 断言失败时，输出实际观察到的 series 和 label set。

## 运行产物

验证流程必须把关键产物写入 `gc-metrics-validation/output/`。这些文件用于
失败排查和人工复核。

建议产物包括：

- `cluster.env`
- `metrics.txt`
- `pd-gc-states.json`
- `report.json`
- `mysql-keyspace1.log`
- `mysql-keyspace2.log`

playground 管理的组件日志保留在 `${DATA_DIR}` 下的各组件目录中。
`PLAYGROUND_LOG_FILE` 记录 playground stdout/stderr。`report.json` 需要记录
data dir 路径，方便验证失败后定位 PD、TiKV、TiDB、Prometheus 和 Grafana 日志。

## 实现注意事项

实现阶段需要遵守这些约束：

- 只在 `gc-metrics-validation/` 下新增或修改验证文件。
- 不修改 `~/bin/start-tidb-x`。
- 如果需要改启动脚本，先 copy 到 `gc-metrics-validation/`。
- 不运行全 workspace 测试。
- 不并发运行多个 `cargo` 命令。
- 如果新增 Rust 文件或修改 Rust workspace 文件，结束前需要运行
  `make format` 和 `make clippy`。本验证方案预计不改 Rust 文件。
- 如果新增 shell 脚本，使用 `set -Eeuo pipefail`。
- 清理逻辑不能使用宽泛的 `pkill`，必须只停止本验证流程启动的进程。
