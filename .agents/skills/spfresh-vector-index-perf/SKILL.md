---
name: spfresh-vector-index-perf
description: Use when benchmarking spfresh vector index throughput/recall (e.g. 1M dataset) with VectorDBBench against a local TiDB CSE playground.
---

# spfresh Vector Index 性能测试（VectorDBBench + TiDB CSE Playground）

## 目标

在本机用 TiDB CSE Playground + VectorDBBench 做一套可复现的 spfresh vector index 性能测试，关注：
- 建索引耗时
- 搜索 QPS / recall

### 当前基线（1M 数据集，2026-04-06，commit=a2844aa96）

用于对比回归/优化效果（机器负载、cache 状态会影响绝对值，但同机 A/B 对比应稳定）：

- 建索引耗时：`optimize_duration ~= 453s`
- 搜索：`QPS ~= 930`（建议取 warmed 的第 2 次 run）
- recall：`~ 0.9511`

并且建议额外关注扫描量是否稳定（见 4.2）：
- `vectors_scanned` 期望在 `~60k` 左右（示例：`59253`）

### 最新结果（1M 数据集，2026-04-07，working tree：wave scheduler + tiered 1.25x/1.5x batch）

用于评估在保留 `/vector_load` per-wave barrier 的前提下，把大索引的
txn batch 从“直接升到 `1.5x max_partition_size`”改成三段式阶梯：
小索引保持 `1.0x`，中段升到 `1.25x`，只有更大的索引才升到 `1.5x`。

- 建索引耗时：`optimize_duration = 339.8172s`（`writer_ingest_txn_concurrency=2`）
- 搜索：`QPS = 889.345`（`make load-search-1m-local` 输出的 max QPS）
- recall：`0.9517`

并且扫描量继续改善（见 4.2）：
- `vectors_scanned = 65879`（示例：`partitions_scanned=626`）

备注：
- 同一份 fresh import 继续跑两次 warmed `make search-1m-local`，`max_qps` 分别为 `873.3085`、`884.5891`（recall 都为 `0.9517`）；宿主机噪声仍会影响单次值，建议至少看第 2 次 warmed run。
- 相比旧的“直接升到 `1.5x`”版本（`optimize_duration = 339.195s`、`QPS = 873.0054`、`vectors_scanned = 67233`），三段式 ramp 基本不增加 optimize 时间，但进一步压低扫描量，并把 fresh run 的 max QPS 提到 `889.345`。
- 一个被放弃的实验：只有在 fixup backlog 仍有 headroom 时才继续用 `2x` batch；虽然一度跑到 `optimize_duration = 321.188s`、`QPS = 873.8771`、`recall = 0.9551`，但 `vectors_scanned = 70297` 明显变差，所以不保留。
- 一个被放弃的实验：让 `/vector_load` 通过 `Vector::from_le_f32_bytes`
  复用对齐的 chunk `Bytes`，减少 ingest 前的 `f32` memcpy。fresh 1M
  `load-search-1m-local` 得到 `optimize_duration = 345.1874s`、
  `QPS = 891.0088`、`recall = 0.9519`，scan check
  `vectors_scanned = 66351`（`partitions_scanned = 629`），同一份数据 warmed
  `search-1m-local` 为 `875.5005`。结论：fresh QPS 几乎持平，但 optimize 比当前
  tiered ramp 慢约 `5.4s`，扫描量也略差，因此代码已回退。
- 结论：pipelined ingest 只把 `optimize_duration` 从 `333s` 压到 `321s`，但会把 `vectors_scanned` 从 `66565` 推高到 `69042`，QPS 也更容易回退；当前保留更稳的 wave scheduler，并把大批量 txn 改成更细的 `1.0x -> 1.25x -> 1.5x` ramp。
- `writer_ingest_txn_concurrency=4` 在本次回归中仍会显著膨胀扫描量并可能拉低 recall：
  - `optimize_duration = 393.181s`（未更快）
  - `vectors_scanned = 71219`、`recall = 0.9447`（低于 0.95）
  - 结论：默认仍取 `2`；如要尝试更高并发，必须按 4.2 额外检查扫描量，并确保 recall 满足目标。
- 2026-04-07 新回归了固定 `writer_ingest_txn_concurrency=3`（保留当前 wave scheduler +
  `1.0x -> 1.25x -> 1.5x` batch ramp）：
  - fresh `load-search-1m-local`: `optimize_duration = 321.5400s`、`QPS = 865.8489`、
    `recall = 0.9526`
  - scan check=`partitions_scanned = 620`、`vectors_scanned = 72914`
  - worker 日志：`fixups_wait_timed_out=false`、`pending_fixups=0`
  - 结论：虽然 optimize 明显更快，但扫描量比当前默认 `2` 的 baseline（`65879`）
    膨胀太多，fresh QPS 也回落，所以不能直接把固定并发 `3` 作为默认；如果继续试
    更高 wave 并发，只值得做“晚期才升高”的自适应阶梯。
- 2026-04-07 又回归了两个“只在大索引后期才升到 `3`”的 per-wave 并发阶梯，结果也都
  不值得保留：
  - `2 -> 3 @ 2048 partitions`：fresh `optimize_duration = 327.1834s`、
    `QPS = 864.7355`、`recall = 0.9567`，scan check=`vectors_scanned = 69260`
    (`partitions_scanned = 618`)
  - `2 -> 3 @ 4096 partitions`：fresh `optimize_duration = 333.1971s`、
    `QPS = 852.6963`、`recall = 0.9523`，scan check=`vectors_scanned = 67624`
    (`partitions_scanned = 619`)
  - 两轮 worker 日志都还是 `fixups_wait_timed_out=false`、`pending_fixups=0`
  - 结论：更高 wave 并发并不是当前模型下的好方向；即使把升档推迟到大索引后期，
    也只能换来少量 optimize 改善，但仍会拖累扫描量和 QPS。当前仍保留固定
    `writer_ingest_txn_concurrency=2`。
- split-timeout 探测（同一版 tiered ramp，2026-04-07 fresh import）：worker `/metrics` 暴露的 `tikv_spfresh_split_fixup_duration_seconds` 显示 `success` split fixup `p95~=0.638s`、`p99~=1.183s`（`count=9505`）；`aborted` 的 `p95~=0.618s`、`p99~=1.149s`；并且 `vector load finished` 日志里 `fixups_wait_timed_out=false`、`pending_fixups=0`。结论：当前默认 `DEFAULT_STALLED_OP_TIMEOUT_MS=500` 仍低于 observed split fixup 的 p95，没有证据支持继续下调。
- 2026-04-07 继续回归了两个更保守的 fixup backlog 阈值方案，结论都不值得保留：
  - 延后阈值提升并把大索引阈值收紧到 `96`（近似 `32 -> 64 -> 96 @ 1024/4096 partitions`）：fresh `optimize_duration = 345.196s`、`QPS = 883.8792`、`recall = 0.9527`，scan check=`vectors_scanned = 63687`；虽然扫描量更好，但 optimize 明显回退。
  - 仅把大索引阈值从 `128` 收紧到 `96`（保留 `512/2048` 阶梯）：fresh `optimize_duration = 345.201s`、`QPS = 881.9894`、`recall = 0.9468`，scan check=`vectors_scanned = 64445`；不仅 optimize 没改善，recall 还跌破 `0.95`。
  - 结论：当前仍保留原始的 `32 -> 64 -> 128` fixup gating 阶梯；如果继续优化，应优先看其他方向，而不是继续收紧 pending-fixup 阈值。
- 2026-04-07 还回归了两个"按已完成 split 数决定阶梯"的方案，结果都触发 `/vector_load` checkpoint error，不值得保留：
  - batch + fixup gate 都改成 completed-split signal：fresh import 在 TiDB DDL `ROW_COUNT=984158` 时卡住；worker checkpoint 记录 `ingest txn failed after 16 attempt(s) (last_txn=0.403s): Other(InsertRoutingError { level: 2 })`，累计 `inserted_records=888024`。
  - 仅 batch ramp 改成 completed-split signal（fixup gate 保持 inserted-record signal）：更早在 `ROW_COUNT=691329` 时卡住；worker checkpoint 同样报 `InsertRoutingError { level: 2 }`，累计 `inserted_records=625450`。
  - 结论：`split_fixup_success_count` 不是安全的 batch/fixup ramp signal；它会让 fresh import 进入晚期重试/恢复循环。当前继续保留基于 `total_inserted_records` 的三段式 batch ramp 和原始 fixup gating。
- 历史参考：
  - commit=e00031be2：`optimize_duration = 333.185s`、`QPS = 860.6`、`recall = 0.9544`、`vectors_scanned = 66565`
  - commit=934a606fa（已回退）：`optimize_duration = 321.186s`、`QPS = 830.1753`、`recall = 0.9534`、`vectors_scanned = 69042`
  - commit=d99103f3a：`optimize_duration = 387.207s`、`QPS ~= 845`、`recall = 0.9537`、`vectors_scanned = 63731`
  - commit=9deec9c04：`optimize_duration ~= 387s`、warmed `QPS ~= 902`、`recall ~= 0.9503`、`vectors_scanned ~= 62324`

## 前置条件

- 已能编译 TiKV release：`make release`（产物在 `target/release/`）
- 已安装/可用 `tiup-playground`：`~/projects/tiup/bin/tiup-playground`
- 已准备 VectorDBBench：`~/projects/VectorDBBench`（含 `.venv` 与对应 `make` 目标）

## 流程

### 1) 编译 tikv-worker & tikv-server

在 TiKV 工程目录执行：

```bash
make release
ls -lh target/release/tikv-server target/release/tikv-worker
```

### 2) （可选）重新导入数据前清理旧数据

仅当你需要“重新导入数据”（load）时执行；只想重跑 search 则跳过。

```bash
rm -rf /DATA/disk1/ra_common/.tiup/data/qy-vector-v2
```

### 3) 启动 TiDB 集群（常驻命令，单独一个终端）

在「终端 A」执行（该命令会一直运行）：

```bash
~/projects/tiup/bin/tiup-playground nightly --mode=tidb-cse \
  --db.binpath=~/projects/tidb-cse/bin/tidb-server \
  --kv.binpath=~/projects/cloud-storage-engine/target/release/tikv-server \
  --pd.binpath=~/projects/pd-cse/bin/pd-server \
  --tiflash.compute 0 --tiflash.write 0 \
  --cse.s3_endpoint http://10.2.12.79:9000 \
  --db.port 4123 \
  --tag qy-vector-v2
```

### 3.1) 查看日志与监控（排障/记录结果用）

日志和监控都在 tag 目录下（下面以 `--tag qy-vector-v2` 为例）：

- 日志根目录：`/DATA/disk1/ra_common/.tiup/data/qy-vector-v2/`
  常用日志：
  - `pd-0/pd.log`
  - `tidb-0/tidb.log` / `tidb-0/tidb-slow.log`
  - `tikv-0/tikv.log`
  - `tikv-worker-0/tikv_worker.log`

```bash
# 跟随 tikv-worker 日志（最常看）
tail -f /DATA/disk1/ra_common/.tiup/data/qy-vector-v2/tikv-worker-0/tikv_worker.log

# 快速扫一遍错误/慢请求关键字
rg -n "ERRO|WARN|panic|slow" /DATA/disk1/ra_common/.tiup/data/qy-vector-v2/*/*.log
```

- 监控（metrics endpoint）在：`http://127.0.0.1:{tikv-worker-port}/metrics`
  `tikv-worker-port` 通常可以从 `tikv_worker.log` 开头的配置打印里找到（形如 `addr: "127.0.0.1:<port>"`）：

```bash
# 找到形如：addr: "127.0.0.1:24955"
rg -n 'addr: "127\.0\.0\.1:' /DATA/disk1/ra_common/.tiup/data/qy-vector-v2/tikv-worker-0/tikv_worker.log | head

# 然后用对应端口访问 metrics（示例端口 24955）
curl -sS http://127.0.0.1:24955/metrics | rg -n "spfresh|vector" | head
```

### 3.2) （可选）调默认 oversample（支持 1.5 这类非整数）

`VectorSearchRequest.oversample_factor` 仍是整数，但 tikv-worker 支持把「默认 oversample」配置成分数（当 request 的 `oversample_factor` 非 0 时，会覆盖默认值）：

- 必须用 `tiup-playground --tikv.worker.config <path>` 指定 tikv-worker 配置文件。
  直接改 tag=`qy-vector-v2` 目录里生成的
  `/DATA/disk1/ra_common/.tiup/data/qy-vector-v2/tikv-worker-0/tikv_worker.toml`
  在下次 `tiup-playground` 启动时很容易被覆盖，实验会“看起来改了，但实际没生效”。
- 配置示例：把默认 oversample 设为 `7/5=1.4`

```bash
cp /DATA/disk1/ra_common/.tiup/data/qy-vector-v2/tikv-worker-0/tikv_worker.toml \
  /tmp/tikv_worker_7_5.toml
cat >> /tmp/tikv_worker_7_5.toml <<'EOF'
[vector-search]
default-oversample-factor = 7
default-oversample-factor-denom = 5
EOF
```

然后用这个显式 config 启动 playground：

```bash
~/projects/tiup/bin/tiup-playground nightly --mode=tidb-cse \
  --db.binpath=~/projects/tidb-cse/bin/tidb-server \
  --kv.binpath=~/projects/cloud-storage-engine/target/release/tikv-server \
  --pd.binpath=~/projects/pd-cse/bin/pd-server \
  --tiflash.compute 0 --tiflash.write 0 \
  --cse.s3_endpoint http://10.2.12.79:9000 \
  --db.port 4123 \
  --tikv.worker.config /tmp/tikv_worker_7_5.toml \
  --tag qy-vector-v2
```

如果要确认配置真的生效，最稳妥的办法是直接打一次 `/vector_search`：
- top_k=100、默认 3/2 时，`VectorSearchStats.table_lookup_keys` 应为 `150`
- 改成 7/5 后，`table_lookup_keys` 应降到 `140`

```toml
[vector-search]
default-oversample-factor = 3
default-oversample-factor-denom = 2
```

注意：修改 config 后需要重启 playground（否则不生效）。并且 **必须** 重新跑 `make search-1m-local` 确认 recall 仍满足目标（>= 0.95）。

### 3.3) （可选）调 /vector_load writer-ingest-txn-concurrency

`/vector_load` 每个 writer 默认会把一个 chunk 按 `max_partition_size` 切成多个 batch，并用多个 TiKV txn 写入。
可以通过配置把 “每个 writer 的 in-flight 写入事务数” 调大，以提升导入吞吐、减少 backpressure/503：

```toml
[vector-load]
writer-ingest-txn-concurrency = 2
```

建议：
- 默认 `2`（更稳的质量/吞吐折中）；如只看导入耗时可尝试 `4`，但务必用 4.2 检查 `vectors_scanned` 是否膨胀。

### 4) 导入数据并发测试 / 仅跑并发测试（另一个终端）

在「终端 B」执行（注意用 `&&`，不要用 `&` 误后台化）：

- 需要重新导入数据（load + search）：

```bash
cd ~/projects/VectorDBBench && source .venv/bin/activate && make load-search-1m-local
```

- 不需要导入数据（只 search）：

```bash
cd ~/projects/VectorDBBench && source .venv/bin/activate && make search-1m-local
```

### 4.1) 重要：cache warm-up + A/B/A（避免误判）

- 重启 playground（尤其是切换 commit 二进制、或刚 `load-search` 完）后，第一次 `make search-1m-local` 可能是 cold cache（QPS 明显偏低）。
- 建议：同一个 commit 至少跑两次 `make search-1m-local`，用第二次（warmed）结果对比；或者直接做 `A-B-A`，并且 A/B 都取各自第二次结果。
- 记录：每次结果都注明是否第 1/2 次 run + 宿主机 `mpstat` idle（否则很容易把 host 噪声当成回退）。

### 4.2) 写入相关改动的额外回归检查（必须）

如果改动涉及写入路径（比如：写入/flush/compaction/索引构建、或任何可能改变分区/向量分布的逻辑），除了跑 `make load-search-1m-local` / `make search-1m-local` 外，还需要额外确认一次扫描量没有膨胀：

```bash
cd ~/projects/VectorDBBench && source .venv/bin/activate && \
  mysql --comments --host 127.0.0.1 --port 4123 -u root -e "source query.sql;"
```

检查输出里 `SPFreshVectorScan` 的 `vector_search` 统计，重点看：
- `vectors_scanned` 应保持在 `~60k` 左右（不能偏离太多；示例：`58418`）

## 结束测试

测试结束后，在「终端 A」运行 playground 的窗口里直接 `Ctrl + C` 退出即可。
