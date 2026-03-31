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

### 5) 结果预期（经验值，用于 sanity check）

基于 1M 数据集的历史经验：
- spfresh 建索引耗时：约 8 分钟
- 搜索 QPS：约 780
- recall：约 95%

如果新增 commit 导致上述指标发生变化（尤其是 QPS / recall / 建索引耗时），需要同步更新本文件这一节的基线值，并在更新时附上：
- 触发变化的 commit SHA（或范围）与日期
- 跑的是 `make load-search-1m-local` 还是 `make search-1m-local`

## 结束测试

测试结束后，在「终端 A」运行 playground 的窗口里直接 `Ctrl + C` 退出即可。
