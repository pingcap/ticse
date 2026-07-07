# ─── CSE Chaos Test Environment ───
# Source with: source tests/chaos/env.sh
# Then just run: bash tests/chaos/run.sh managed

# ─── 切 root 后重新 source 本文件依然有效 ───
# 所有路径已写死，不依赖 $HOME

export REPO_ROOT="/home/genius/project/cloud-storage-engine"

# Binaries
export MINIO_BIN="/home/genius/Downloads/minio"
export MC_BIN="/home/genius/Downloads/mc"
export TIKV_BIN="$REPO_ROOT/target/debug/tikv-server"
export PD_BINPATH="/home/genius/project/pd-cse/bin/pd-server"

# tiup + go（不在 PATH 上时手动加）
export PATH="/home/genius/.tiup/bin:/home/genius/project/go/bin:$PATH"
export GOROOT="/home/genius/project/go"

# Cluster (for attach mode, set PD_ADDR to the running cluster's PD endpoint)
# export PD_ADDR="127.0.0.1:2379"

export CHAOS_TIME=300s                # test duration
export CHAOS_KILL_TARGET=random       # random|follower|leader
export CHAOS_WORKLOAD=counter,bank    # counter|bank|set (comma-separated)
export CHAOS_CONCURRENCY=4
export CHAOS_NEMESIS=kill,partition   # kill|pause|partition|none (comma-separated)
export CHAOS_OUTPUT=/tmp/chaos-report.json
