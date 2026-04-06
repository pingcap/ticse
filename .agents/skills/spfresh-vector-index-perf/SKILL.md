---
name: spfresh-vector-index-perf
description: Use when benchmarking spfresh vector index throughput/recall (e.g. 1M dataset) with VectorDBBench against a local TiDB CSE playground.
---

# spfresh Vector Index 性能测试（VectorDBBench + TiDB CSE Playground）

## 目标

在本机用 TiDB CSE Playground + VectorDBBench 做一套可复现的 spfresh vector index 性能测试，关注：
- 建索引耗时
- 搜索 QPS / recall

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

## 结束测试

测试结束后，在「终端 A」运行 playground 的窗口里直接 `Ctrl + C` 退出即可。
