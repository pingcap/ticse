# GC metrics 本地验证

这个目录提供一个一键本地验证流程，用真实的 TiDB-X playground 集群检查 GC
safe point metrics 在 keyspace 维度上的行为。默认流程会通过
`tiup playground --mode tidb-x` 启动 PD、TiKV、TiKV worker、TiDB、
Prometheus 和 Grafana，补充启动一个绑定到 `keyspace2` 的 TiDB，写入不同规模
的负载，推进 PD GC safe point，抓取 TiKV `/metrics`，并生成验证报告。

## 验证内容

默认验证关注 PR #5538 的核心指标行为。它确认 `keyspace1` 的 storage size
低于阈值，`keyspace2` 的 storage size 达到或超过阈值，并检查 TiKV 只为
达到阈值的 `keyspace2` 暴露
`tikv_raftstore_keyspace_gc_safe_points`。流程还会确认 null-keyspace 的
legacy 指标 `tikv_gcworker_autogc_safe_point` 仍存在，并检查新指标没有使用
`<unknown_...>` keyspace label。

默认流程也会校验 PD GC states。它检查 `keyspace1` 和 `keyspace2` 的 state
都存在、`gc_safe_point` 非零，并且等于本轮 `pd-gcctl advance` 返回的
`new_gc_safe_point`。

默认流程会启动 playground 自带的 Prometheus 和 Grafana，方便手工查看真实
dashboard。启动脚本会在 Grafana 可用后导入当前 worktree 中的
`metrics/grafana/tikv_details.json`，覆盖 playground 自带的 TiKV Details
dashboard。这样当前分支中的 `TiKV Side GC Safe Points` 面板使用最新 PromQL，
而不是 TiUP 组件中打包的旧 `TiKV Auto GC SafePoint` 面板查询。自动断言仍
直接抓取 TiKV `/metrics`，不验证 Prometheus ingestion 或 Grafana dashboard
页面渲染。

## 依赖

运行验证前，本机必须有以下工具：

- `bash`
- `curl`
- `docker`（当本机没有可用 MinIO 时用于自动启动 MinIO）
- `go`
- `python3`
- `jq`
- `tiup`
- `mysql` 或 `mariadb`

验证还需要可执行的 TiDB、PD、TiKV，以及 TiKV worker binary。默认路径如下：

- TiDB：`${HOME}/dev/pingcap/tidb/bin/tidb-server`
- PD：`${HOME}/dev/pingcap/pd/bin/pd-server`
- TiKV：当前 worktree 的 `target/release/tikv-server`，不存在时使用
  `bin/tikv-server`
- TiKV worker：与 TiKV binary 同目录下的 `tikv-worker`

启动脚本会校验 binary 类型。TiDB 和 PD 的 `-V` 输出必须包含
`Kernel Type: Next Generation`，TiKV 的 `-V` 输出必须表明它是 Cloud
Storage Engine build。

你可以通过环境变量指定 binary 路径，但指定后的 binary 仍必须满足上述类型
校验：

```bash
TIDB_BIN=/path/to/tidb-server \
PD_BIN=/path/to/pd-server \
TIKV_BIN=/path/to/tikv-server \
  ./gc-metrics-validation/run-validation.sh
```

## 默认运行

在仓库根目录运行以下命令：

```bash
./gc-metrics-validation/run-validation.sh
```

默认参数如下：

- `GC_METRICS_THRESHOLD=1MiB`
- `SMALL_BYTES=262144`
- `LARGE_BYTES=2097152`
- `KEEP_CLUSTER=0`
- `START_MINIO=auto`
- `GRAFANA_PORT=3000`

脚本会用 `DETACH=1` 启动 playground 集群，读取
`gc-metrics-validation/output/cluster.env`，再串联 keyspace ID 查询、负载
写入、GC safe point 推进、metrics scrape，以及 `verify-metrics.py` 断言。
成功或失败后，默认都会停止本次验证启动的 TiDB、playground，以及脚本自动启动的
MinIO。

默认 TiKV 验证配置会把 RocksDB default/write CF 的 write buffer 调到 `1MiB`，
负载脚本会写入确定性的伪随机 payload。这样本地 `2MiB` 大 keyspace 负载能在
短时间内进入 storage-size sample，触发 `1MiB` 阈值下的 per-keyspace GC
safe point metric。

`verify-metrics.py` 会用 PD API 返回值精确校验 PD GC state。对 Prometheus
metrics 文本中的 safe point，它允许一个很小的整数舍入容忍值，因为大整数
safe point 在 Prometheus text exposition 中可能丢失少量低位精度。

启动过程中，playground 会启动一个绑定到 `SYSTEM` keyspace 的 TiDB，用于完成
next-gen kernel 的 SYSTEM keyspace bootstrap，并启动一个绑定到 `keyspace1`
的 TiDB。由于当前 playground 的多个 user TiDB 都绑定到 `keyspace1`，验证脚本
会额外启动一个绑定到 `keyspace2` 的 TiDB。默认 SQL 端口分别是 `4000`、
`4001` 和 `4002`。

当 `START_MINIO=auto` 时，如果 `CSE_S3_ENDPOINT` 不可达，脚本会通过 Docker
启动一个临时 MinIO 容器。默认对象存储参数如下：

- `CSE_S3_ENDPOINT=http://127.0.0.1:9000`
- `CSE_BUCKET=tiflash`
- `CSE_ACCESS_KEY=minioadmin`
- `CSE_SECRET_KEY=minioadmin`
- `MINIO_CONSOLE_PORT=9001`

## 50MiB 模式

如果要接近默认线上阈值验证，可以提高阈值并写入更大的大 keyspace 负载：

```bash
GC_METRICS_THRESHOLD=50MiB LARGE_BYTES=67108864 \
  ./gc-metrics-validation/run-validation.sh
```

这个模式仍然保持 `keyspace1` 使用默认小负载。`LARGE_BYTES=67108864` 会写入
约 64MiB 数据，使 `keyspace2` 超过 `50MiB` 阈值。

## 保留集群

设置 `KEEP_CLUSTER=1` 时，脚本结束后不会停止集群，便于手工查看 SQL、
metrics、Grafana，或日志：

```bash
KEEP_CLUSTER=1 ./gc-metrics-validation/run-validation.sh
```

保留的集群可以用以下命令停止：

```bash
./gc-metrics-validation/stop-cluster.sh
```

`stop-cluster.sh` 会读取 `output/cluster.env`，先停止脚本补充启动的
`keyspace2` TiDB，再停止 tiup playground。如果 MinIO 是本次验证自动启动的，
它也会停止对应 MinIO 容器。

## 日志和报告

验证产物写入 `gc-metrics-validation/output/`：

- `cluster.env`：集群端口、metrics URL、Grafana URL、data dir，以及进程信息。
- `metrics.txt`：最后一次从 TiKV `/metrics` 抓取的 Prometheus 文本。
- `pd-gc-states.json`：`pd-gcctl states` 返回的 PD GC states。
- `report.json`：`verify-metrics.py` 生成的结构化验证报告，顶层包含
  `data_dir` 字段。
- `mysql-keyspace1.log` 和 `mysql-keyspace2.log`：负载写入日志。

playground 管理的组件日志写入 `${DATA_DIR}` 下的各组件目录。`DATA_DIR` 会记录
在 `output/cluster.env` 中；默认情况下它是 tiup tag 对应的数据目录。playground
自身 stdout/stderr 写入 `output/runtime/<PLAYGROUND_TAG>/playground.log`。

失败时，主入口会打印这些排查入口：

```text
Validation failed. Inspect:
  gc-metrics-validation/output/metrics.txt
  gc-metrics-validation/output/report.json
  ${DATA_DIR}
  ${PLAYGROUND_LOG_FILE}
```

## stale cleanup 语义

默认验证不执行 stale cleanup 场景。原因是 PD 中的 GC safe point 单调不减，
默认流程不能简单地把某个 keyspace 的 safe point 降回 `0` 来模拟 stale
series 清理。

因此，`output/report.json` 中的 `stale_cleanup` 字段当前固定为
`"skipped"`。这表示默认验证明确跳过 stale cleanup 场景，不表示 stale
cleanup 已经通过或失败。
