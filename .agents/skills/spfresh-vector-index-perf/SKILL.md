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

经验值（仅供参考，依赖环境）：

2026-04-02，commit `4c1fab0e2`，`make search-1m-local`（top_k=100 / beam=512，`67a2b76da` 基线上叠加 RaBitQ payload metadata 收紧；宿主机 `mpstat` 平均 idle 约 54.7%）：

- 默认 oversample=3/2：max QPS=809.2518（并发=100），recall=0.9512，serial p99=0.0404s

结论：把 `vl`/`rough_*` 改成固定 sign+magnitude code 的最优最小二乘重建后，1M benchmark 仍保持 recall>=0.95，且在略更忙的宿主机上没有出现 QPS 回退；相对 `67a2b76da` 的 798.0532（~60.5% idle）属于小幅正向变化，但幅度仍应按 noisy-host 结果解读，不值得据此引入更复杂的 query-time 改造。

2026-04-02，commit `62a17f844`，`make search-1m-local`（top_k=100 / beam=512，当前 HEAD，宿主机 `mpstat` 平均 idle 约 60.5%）：

- 默认 oversample=3/2：max QPS=798.0532（并发=60），recall=0.9512，serial p99=0.0388s

结论：当前 HEAD 仍满足“recall >= 0.95 且 QPS 提升”的目标；这个结果明显高于同日 noisy-host 条件下的 `e327fa2e8=642.6021`，说明最近 leaf/rerank 优化没有回退，但和更早的 928 QPS 空闲机结果也不能直接横比，记录宿主机负载很重要。

2026-04-02，commit `17f5e8918`，`make search-1m-local`（top_k=100 / beam=512）：

- 默认 oversample=3/2：max QPS=928.6034（并发=60），recall=0.9512

2026-04-02，commit `5af5f578b`，`make search-1m-local`（top_k=100 / beam=512）：

- 默认 oversample=3/2：max QPS=836.9529（并发=40），recall=0.9512

（历史）2026-04-02，commit `209988f939`，`make search-1m-local`（top_k=100 / beam=512）：

- 默认 oversample=3/2：max QPS=772.0893（并发=60），recall=0.9498

2026-04-02，commit `787047a98`：对 rerank 的 misaligned vector payload 做对齐后复用 SIMD distance（A/B 同数据/集群）：

- baseline max QPS=749.0095，recall=0.9512
- 优化后 max QPS=759.4549（并发=120），recall=0.9512

2026-04-02，commit `e327fa2e8` vs `2ed5ec0cd`（同一台高负载机器、同一份 `qy-vector-v2` 数据目录，`make search-1m-local` A/B）：

- current `e327fa2e8`：max QPS=642.6021（并发=120），recall=0.9512，serial p99=0.0437s
- parent `2ed5ec0cd`：max QPS=470.4927（并发=100），recall=0.9512，serial p99=0.1002s

结论：`cae1e831c` 的 “partition-local top-k + 延迟 `Bytes` clone” 不是只在隔离 microbenchmark 生效；在 noisy host 上做 end-to-end A/B 仍能把 QPS 提升约 36.6%，同时显著改善 serial latency。

2026-04-02，commit `6d9f5fba7`（leaf candidate thread-local scratch）在隔离 synthetic leaf benchmark 上只有约 `1.023x`
收益，但同机 1M search 做 `A-B-A` 后：

- head `885d6dc36`（含 scratch）第一次：max QPS=`625.3252`（并发=80），recall=`0.9512`
- parent `867bd723e`（无 scratch）：max QPS=`653.4075`（并发=100），recall=`0.9512`
- head `885d6dc36`（含 scratch）第二次：max QPS=`622.3126`（并发=80），recall=`0.9512`
- revert scratch 后重跑：max QPS=`633.5697`（并发=80），recall=`0.9512`

结论：这类“省掉一次分配”的微优化不能只看 synthetic benchmark；在 noisy host 的端到端搜索里，
thread-local scratch 会把结果带偏。没有更强证据前，不要重新引入这条路径。

2026-04-02，commit `17f5e8918`（显式 `--tikv.worker.config`，同一台高负载机器）：

- baseline 默认 oversample=3/2：`table_lookup_keys=150`，max QPS=551.3326（并发=120），recall=0.9512
- 调低到 7/5：`table_lookup_keys=140`，但 max QPS 反而降到 521.5158，recall=0.9503

结论：更小的默认 oversample 不是“白捡”的 QPS 提升；至少在当前实现里，7/5 已经是负优化，继续往 4/3、5/4 压没有优先级。

2026-04-03，commit `2d87ea522` vs `2ed5ec0cd`，同一份 `qy-vector-v2` 数据集，`make search-1m-local`（top_k=100 / beam=512；注意先跑 1 次 warm-up，避免 cold cache 结果误判）：

- `2ed5ec0cd`: max QPS=550.35, recall=0.952
- `2d87ea522`: max QPS=696.7278~703.7831, recall=0.952（同机多次 run 范围，宿主机负载会造成波动；mpstat 平均 idle 约 22~23%）

结论：未能复现“2ed5ec0cd 之后性能回退”；相反，当前 HEAD 相对 2ed5ec0cd 有明显提升。后续不要用单次 noisy-host 结果做 bisect 标注，先做 warmed-cache 的 A/B/A。

如果你要改成 oversample=2/1 或 4/3，请按上面的方式改 config + 重启 playground，然后重跑
`make search-1m-local` 并把新结果更新到这里（避免过期数据误导）。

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

### 5) 结果预期（经验值，用于 sanity check）

基于 1M 数据集的经验值（用于 sanity check，受机器负载/集群状态影响较大）：
- spfresh 建索引耗时：约 8 分钟
- 搜索 recall：约 95%（最近几次都在 0.951~0.952）
- 搜索 QPS：空闲机器约 850-950；中等负载主机约 800；高负载机器常见 600+（2026-04-02：`62a17f844` 在 ~60.5% idle 宿主机上为 798.0532，same-host noisy 条件下 `e327fa2e8` 为 642.6021，parent `2ed5ec0cd` 为 470.4927）

如果新增 commit 导致上述指标发生变化（尤其是 QPS / recall / 建索引耗时），需要同步更新本文件这一节的基线值，并在更新时附上：
- 触发变化的 commit SHA（或范围）与日期
- 跑的是 `make load-search-1m-local` 还是 `make search-1m-local`

## 结束测试

测试结束后，在「终端 A」运行 playground 的窗口里直接 `Ctrl + C` 退出即可。
